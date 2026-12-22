package db

import (
	"context"
	"math"
	"testing"

	"treedb.dev/internal/valuelog"
)

func TestSelectRewriteSourceSegments_OnlineSmallPrimaryConsolidationFollowUp(t *testing.T) {
	id := func(lane, seq uint32) uint32 {
		t.Helper()
		fid, err := valuelog.EncodeFileID(lane, seq)
		if err != nil {
			t.Fatalf("EncodeFileID(%d,%d): %v", lane, seq, err)
		}
		return fid
	}

	// Four sealed 2 MiB primary (lane 0) files matching live traces-db 1-4 MiB backlog.
	l0a, l0b, l0c, l0d := id(0, 1), id(0, 2), id(0, 3), id(0, 4)
	files := map[uint32]*valuelog.File{
		l0a: rewriteSelectorTestFile(t, "value-l0-000001.log", 2<<20),
		l0b: rewriteSelectorTestFile(t, "value-l0-000002.log", 2<<20),
		l0c: rewriteSelectorTestFile(t, "value-l0-000003.log", 2<<20),
		l0d: rewriteSelectorTestFile(t, "value-l0-000004.log", 2<<20),
	}
	live := map[uint32]int64{l0a: 2 << 20, l0b: 2 << 20, l0c: 2 << 20, l0d: 2 << 20}
	sizes := map[uint32]int64{l0a: 2 << 20, l0b: 2 << 20, l0c: 2 << 20, l0d: 2 << 20}

	opts := ValueLogRewriteOnlineOptions{
		MinSegmentStaleBytes:                  math.MaxInt64,
		AllowSmallRewriteLaneCoalesce:         true,
		AllowSmallPrimarySegmentConsolidation: true,
	}
	sel, stats, err := selectRewriteSourceSegmentsWithStatsForCodecWithSizes(
		context.Background(), opts, files, map[uint32]struct{}{}, live, false, sizes,
	)
	if err != nil {
		t.Fatalf("selectRewriteSourceSegmentsWithStatsForCodecWithSizes: %v", err)
	}
	if len(sel) != 4 {
		t.Fatalf("expected 4 small lane-0 segments selected, got %v", sel)
	}
	for _, want := range []uint32{l0a, l0b, l0c, l0d} {
		if _, ok := stats.coalesceOnlyIDs[want]; !ok {
			t.Fatalf("expected %d marked coalesceOnly in follow-up consolidation mode, got %v", want, stats.coalesceOnlyIDs)
		}
	}

	// When rewrite-lane singleton peers also exist, drain those first without
	// mixing lane-0 consolidation into the same follow-up pass.
	l125, l126 := id(125, 1), id(126, 1)
	files[l125] = rewriteSelectorTestFile(t, "value-l125-000001.log", 200<<10)
	files[l126] = rewriteSelectorTestFile(t, "value-l126-000001.log", 200<<10)
	live[l125], live[l126] = 200<<10, 200<<10
	sizes[l125], sizes[l126] = 200<<10, 200<<10
	sel2, _, err := selectRewriteSourceSegmentsWithStatsForCodecWithSizes(
		context.Background(), opts, files, map[uint32]struct{}{}, live, false, sizes,
	)
	if err != nil {
		t.Fatalf("select mixed: %v", err)
	}
	if len(sel2) != 2 {
		t.Fatalf("expected rewrite-lane peers prioritized first (len=2), got %v", sel2)
	}
	for _, want := range []uint32{l125, l126} {
		if _, ok := sel2[want]; !ok {
			t.Fatalf("expected spilled rewrite lane %d prioritized, got %v", want, sel2)
		}
	}
}
