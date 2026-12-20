package caching

import (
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
