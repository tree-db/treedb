package caching

import (
	"bytes"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
)

func TestVlogGenerationMaintenance_IdleFollowUpCoalescesSpilledLanes(t *testing.T) {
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
	db.valueLogRewriteTriggerRatioPPM = 0

	// Two sealed singleton spilled rewrite lanes (125 and 126), zero stale bytes.
	_, id1, p1 := writeFollowUpTestSegment(t, dir, 125, 1, 5001, bytes.Repeat([]byte{0x51}, 4096))
	_, id2, p2 := writeFollowUpTestSegment(t, dir, 126, 1, 5002, bytes.Repeat([]byte{0x52}, 4096))
	if err := backend.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := backend.NewBatch().(*backenddb.Batch)
	for k, p := range map[string]page.ValuePtr{"s1": p1, "s2": p2} {
		if err := b.SetPointer([]byte(k), p); err != nil {
			t.Fatalf("SetPointer(%s): %v", k, err)
		}
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	_ = b.Close()

	// Make foreground appear quiet so idle maintenance runs follow-up coalesce.
	db.lastForegroundWriteUnixNano.Store(time.Now().Add(-10 * time.Minute).UnixNano())

	// Pass 1 stages [id1, id2]; Pass 2 confirms and executes [id1, id2] even
	// with zero stale producer rewrites.
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{skipCheckpoint: true})
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{skipCheckpoint: true})
	if spy.planCalls < 2 || spy.execCalls != 1 {
		t.Fatalf("expected idle follow-up coalesce to stage & execute (plan>=2, exec=1), got plan=%d exec=%d", spy.planCalls, spy.execCalls)
	}
	if !spy.lastPlanOpts.AllowSmallPrimarySegmentConsolidation {
		t.Fatalf("expected AllowSmallPrimarySegmentConsolidation=true on follow-up plan opts")
	}
	if len(spy.lastExecOpts.SourceFileIDs) != 2 || spy.lastExecOpts.SourceFileIDs[0] != id1 || spy.lastExecOpts.SourceFileIDs[1] != id2 {
		t.Fatalf("expected exec SourceFileIDs=[%d %d], got=%v", id1, id2, spy.lastExecOpts.SourceFileIDs)
	}
}
