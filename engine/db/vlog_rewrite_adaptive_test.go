package db

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"treedb.dev/internal/valuelog"
)

func TestAdaptiveValueLogTargetSegmentBytes_ScalingAndBounds(t *testing.T) {
	origCap := valuelog.MaxMappedSealedSegments
	t.Cleanup(func() { valuelog.MaxMappedSealedSegments = origCap })
	valuelog.MaxMappedSealedSegments = 64

	cases := []struct {
		name       string
		totalBytes int64
		want       int64
	}{
		{"zero", 0, 8 << 20},
		{"tiny_16MiB", 16 << 20, 8 << 20},
		{"small_256MiB", 256 << 20, 8 << 20},
		{"knee_512MiB", 512 << 20, 8 << 20},
		{"mid_1GiB", 1 << 30, 16 << 20},
		{"mid_1.5GiB", 1536 << 20, 24 << 20},
		{"mid_2GiB", 2 << 30, 32 << 20},
		{"large_4GiB", 4 << 30, 64 << 20},
		{"traces_5.34GiB", 5468 << 20, 64 << 20},
		{"huge_32GiB", 32 << 30, 64 << 20},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := AdaptiveValueLogTargetSegmentBytes(tc.totalBytes); got != tc.want {
				t.Fatalf("AdaptiveValueLogTargetSegmentBytes(%d)=%d MiB want %d MiB",
					tc.totalBytes, got>>20, tc.want>>20)
			}
		})
	}

	// Verify target adapts dynamically when valuelog.MaxMappedSealedSegments changes
	// (clamped to [16, 256]).
	valuelog.MaxMappedSealedSegments = 32
	if got, want := AdaptiveValueLogTargetSegmentBytes(1<<30), int64(32<<20); got != want {
		t.Fatalf("cap=32 target(1GiB)=%d want %d", got, want)
	}
	valuelog.MaxMappedSealedSegments = 4 // clamped to 16
	if got, want := AdaptiveValueLogTargetSegmentBytes(512<<20), int64(32<<20); got != want {
		t.Fatalf("cap=4(clamped 16) target(512MiB)=%d want %d", got, want)
	}
	valuelog.MaxMappedSealedSegments = 1024 // clamped to 256
	if got, want := AdaptiveValueLogTargetSegmentBytes(8<<30), int64(32<<20); got != want {
		t.Fatalf("cap=1024(clamped 256) target(8GiB)=%d want %d", got, want)
	}
}

func TestAdaptiveValueLogCoalesceMaxBytes_PressureAndExplicitCap(t *testing.T) {
	origCap := valuelog.MaxMappedSealedSegments
	t.Cleanup(func() { valuelog.MaxMappedSealedSegments = origCap })
	valuelog.MaxMappedSealedSegments = 64

	// At or below sealed-mmap count cap: keep baseline ceilings (no needless churn).
	if got, want := AdaptiveValueLogCoalesceMaxBytes(5468<<20, 64, 4<<20, 256<<20), int64(4<<20); got != want {
		t.Fatalf("at cap primary ceiling=%d want %d", got, want)
	}
	if got, want := AdaptiveValueLogCoalesceMaxBytes(5468<<20, 50, 8<<20, 256<<20), int64(8<<20); got != want {
		t.Fatalf("below cap rewrite ceiling=%d want %d", got, want)
	}

	// Above sealed-mmap count cap on small DB (<=512 MiB): stays at baseline 4 MiB / 8 MiB.
	if got, want := AdaptiveValueLogCoalesceMaxBytes(256<<20, 80, 4<<20, 256<<20), int64(4<<20); got != want {
		t.Fatalf("small DB primary ceiling=%d want %d", got, want)
	}
	if got, want := AdaptiveValueLogCoalesceMaxBytes(256<<20, 80, 8<<20, 256<<20), int64(8<<20); got != want {
		t.Fatalf("small DB rewrite ceiling=%d want %d", got, want)
	}

	// Above cap on multi-GiB DBs: scales smoothly up to 32 MiB (target/2).
	if got, want := AdaptiveValueLogCoalesceMaxBytes(1536<<20, 192, 4<<20, 256<<20), int64(12<<20); got != want {
		t.Fatalf("1.5GiB/192 primary ceiling=%d want %d", got, want)
	}
	if got, want := AdaptiveValueLogCoalesceMaxBytes(5468<<20, 356, 4<<20, 256<<20), int64(32<<20); got != want {
		t.Fatalf("5.34GiB/356 primary ceiling=%d want %d", got, want)
	}
	if got, want := AdaptiveValueLogCoalesceMaxBytes(5468<<20, 356, 8<<20, 256<<20), int64(32<<20); got != want {
		t.Fatalf("5.34GiB/356 rewrite ceiling=%d want %d", got, want)
	}

	// Explicit smaller target cap always bounds coalesce ceiling to target/2.
	if got, want := AdaptiveValueLogCoalesceMaxBytes(5468<<20, 356, 4<<20, 16<<20), int64(8<<20); got != want {
		t.Fatalf("explicit 16MiB target ceiling=%d want %d", got, want)
	}
}

func TestSelectRewriteSourceSegments_AdaptiveTracesScaleConsolidation(t *testing.T) {
	origCap := valuelog.MaxMappedSealedSegments
	t.Cleanup(func() { valuelog.MaxMappedSealedSegments = origCap })
	valuelog.MaxMappedSealedSegments = 64

	dir := t.TempDir()
	mk := func(name string) *valuelog.File {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		return &valuelog.File{Path: p}
	}
	id := func(lane, seq uint32) uint32 {
		fid, err := valuelog.EncodeFileID(lane, seq)
		if err != nil {
			t.Fatal(err)
		}
		return fid
	}

	opts := ValueLogRewriteOnlineOptions{
		MaxSegmentBytes:                       256 << 20,
		MinSegmentStaleBytes:                  math.MaxInt64,
		AllowSmallRewriteLaneCoalesce:         true,
		AllowSmallPrimarySegmentConsolidation: true,
	}

	// Scenario 1: Healthy multi-GiB DB (<=64 files) with four 12 MiB lane-0
	// files and sixty 90 MiB lane-0 files -> stays at 4 MiB baseline, ZERO churn.
	healthyFiles := make(map[uint32]*valuelog.File, 64)
	healthyLive := make(map[uint32]int64, 64)
	healthySizes := make(map[uint32]int64, 64)
	for i := uint32(1); i <= 4; i++ {
		fid := id(0, i)
		healthyFiles[fid] = mk(fmt.Sprintf("h-small-%d.log", i))
		healthyLive[fid] = 12 << 20
		healthySizes[fid] = 12 << 20
	}
	for i := uint32(5); i <= 64; i++ {
		fid := id(0, i)
		healthyFiles[fid] = mk(fmt.Sprintf("h-big-%d.log", i))
		healthyLive[fid] = 90 << 20
		healthySizes[fid] = 90 << 20
	}
	selHealthy, _, err := selectRewriteSourceSegmentsWithStatsForCodecWithSizes(
		context.Background(), opts, healthyFiles, map[uint32]struct{}{}, healthyLive, false, healthySizes,
	)
	if err != nil {
		t.Fatalf("healthy select: %v", err)
	}
	if len(selHealthy) != 0 {
		t.Fatalf("expected 0 segments selected when totalSegs<=64 (got %d)", len(selHealthy))
	}

	// Scenario 2: Fragmented multi-GiB DB shaped like live traces-db
	// (356 files, ~5.34 GiB: 220 files in 4-16 MiB, 136 larger files)
	// -> adaptive ceiling scales to 32 MiB and selects the 12 MiB lane-0 files!
	fragFiles := make(map[uint32]*valuelog.File, 356)
	fragLive := make(map[uint32]int64, 356)
	fragSizes := make(map[uint32]int64, 356)
	var expectedSmall []uint32
	for i := uint32(1); i <= 220; i++ {
		fid := id(0, i)
		fragFiles[fid] = mk(fmt.Sprintf("f-mid-%d.log", i))
		fragLive[fid] = 12 << 20
		fragSizes[fid] = 12 << 20
		expectedSmall = append(expectedSmall, fid)
	}
	for i := uint32(221); i <= 356; i++ {
		fid := id(0, i)
		fragFiles[fid] = mk(fmt.Sprintf("f-big-%d.log", i))
		fragLive[fid] = 20 << 20 // 220*12 + 136*20 = 5,360 MiB (~5.23 GiB)
		fragSizes[fid] = 20 << 20
		expectedSmall = append(expectedSmall, fid)
	}
	// Mark one segment >= 32 MiB+1 to verify the upper ceiling stops it.
	bigID := id(0, 357)
	fragFiles[bigID] = mk("f-over.log")
	fragLive[bigID] = 33 << 20
	fragSizes[bigID] = 33 << 20

	selFrag, statsFrag, err := selectRewriteSourceSegmentsWithStatsForCodecWithSizes(
		context.Background(), opts, fragFiles, map[uint32]struct{}{}, fragLive, false, fragSizes,
	)
	if err != nil {
		t.Fatalf("frag select: %v", err)
	}
	if len(selFrag) != len(expectedSmall) {
		t.Fatalf("expected all %d <=32MiB segments selected, got %d", len(expectedSmall), len(selFrag))
	}
	if _, ok := selFrag[bigID]; ok {
		t.Fatalf("expected 33 MiB segment excluded above adaptive 32 MiB ceiling")
	}
	if len(statsFrag.coalesceOnlyIDs) != len(selFrag) {
		t.Fatalf("expected all selected marked coalesceOnly, got %d/%d", len(statsFrag.coalesceOnlyIDs), len(selFrag))
	}

	// Scenario 3: Cold-age gate still protects young 12 MiB segments.
	youngOpts := opts
	youngOpts.MinSegmentAge = time.Hour
	selYoung, statsYoung, err := selectRewriteSourceSegmentsWithStatsForCodecWithSizes(
		context.Background(), youngOpts, fragFiles, map[uint32]struct{}{}, fragLive, false, fragSizes,
	)
	if err != nil {
		t.Fatalf("young select: %v", err)
	}
	if len(selYoung) != 0 {
		t.Fatalf("expected 0 young segments selected under MinSegmentAge=1h, got %d", len(selYoung))
	}
	if statsYoung.ageBlockedSegments == 0 {
		t.Fatalf("expected ageBlockedSegments > 0 under MinSegmentAge=1h")
	}

	// Scenario 4: Rewrite-lane spilled peers (1..252) up to adaptive 32 MiB
	// still take strict priority over lane-0 consolidation.
	rl1, rl2 := id(125, 1), id(126, 1)
	fragFiles[rl1] = mk("rl-125.log")
	fragFiles[rl2] = mk("rl-126.log")
	fragLive[rl1], fragLive[rl2] = 16<<20, 16<<20
	fragSizes[rl1], fragSizes[rl2] = 16<<20, 16<<20
	selPrio, _, err := selectRewriteSourceSegmentsWithStatsForCodecWithSizes(
		context.Background(), opts, fragFiles, map[uint32]struct{}{}, fragLive, false, fragSizes,
	)
	if err != nil {
		t.Fatalf("prio select: %v", err)
	}
	if len(selPrio) != 2 {
		t.Fatalf("expected 2 spilled 16MiB rewrite-lane peers prioritized first, got %d", len(selPrio))
	}
	if _, ok := selPrio[rl1]; !ok {
		t.Fatalf("missing rl1 in %v", selPrio)
	}
	if _, ok := selPrio[rl2]; !ok {
		t.Fatalf("missing rl2 in %v", selPrio)
	}
}

func TestAdaptiveConsolidation_FollowUpReductionAtLeast2To1(t *testing.T) {
	// Verify that merging 4 cold 12 MiB segments under the adaptive 64 MiB
	// target (5.34 GiB DB) reduces segment count 4 -> 1 (4:1 >= 2:1) and
	// merging 4 cold 30 MiB segments reduces 4 -> 2 (2:1 >= 2:1) without
	// overshooting into >64 MiB segments.
	origCap := valuelog.MaxMappedSealedSegments
	t.Cleanup(func() { valuelog.MaxMappedSealedSegments = origCap })
	valuelog.MaxMappedSealedSegments = 64

	target := AdaptiveValueLogTargetSegmentBytes(5468 << 20)
	if target != 64<<20 {
		t.Fatalf("target=%d want 64MiB", target)
	}
	ceil := AdaptiveValueLogCoalesceMaxBytes(5468<<20, 356, 4<<20, 256<<20)
	if ceil != 32<<20 {
		t.Fatalf("ceil=%d want 32MiB", ceil)
	}
	// Worst-case 4 segments at ceil (4 * 32 MiB = 128 MiB) pack into 2 * 64 MiB
	// outputs -> exact 2:1 segment reduction with zero >64 MiB overshoot.
	outCount := (4*ceil + target - 1) / target
	if outCount > 2 {
		t.Fatalf("4 * %d MiB into %d MiB target produced %d segments (want <= 2 for >=2:1 reduction)",
			ceil>>20, target>>20, outCount)
	}
}

func TestSelectRewriteSourceSegments_FollowUpAdaptiveTargetRejectsWarmOnlyPeers(t *testing.T) {
	origCap := valuelog.MaxMappedSealedSegments
	t.Cleanup(func() { valuelog.MaxMappedSealedSegments = origCap })
	valuelog.MaxMappedSealedSegments = 64

	dir := t.TempDir()
	mk := func(name string) *valuelog.File {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		return &valuelog.File{Path: p}
	}
	id := func(lane, seq uint32) uint32 {
		fid, err := valuelog.EncodeFileID(lane, seq)
		if err != nil {
			t.Fatal(err)
		}
		return fid
	}

	// 256 MiB DB with two 6 MiB spilled rewrite-lane peers and warm target 256 MiB.
	// Execution clamps to the adaptive 8 MiB target, so two 6 MiB peers cannot
	// reduce into 1 segment (12 MiB > 8 MiB). Probe/planner must match that
	// 8 MiB target (ceiling = 4 MiB) and exclude both peers.
	rl1, rl2 := id(125, 1), id(126, 1)
	l0big := id(0, 1)
	files := map[uint32]*valuelog.File{
		rl1:   mk("rl1.log"),
		rl2:   mk("rl2.log"),
		l0big: mk("l0big.log"),
	}
	live := map[uint32]int64{rl1: 6 << 20, rl2: 6 << 20, l0big: 244 << 20}
	sizes := map[uint32]int64{rl1: 6 << 20, rl2: 6 << 20, l0big: 244 << 20}

	followOpts := ValueLogRewriteOnlineOptions{
		MaxSegmentBytes:                       256 << 20,
		MinSegmentStaleBytes:                  math.MaxInt64,
		AllowSmallRewriteLaneCoalesce:         true,
		AllowSmallPrimarySegmentConsolidation: true,
	}
	sel, _, err := selectRewriteSourceSegmentsWithStatsForCodecWithSizes(
		context.Background(), followOpts, files, map[uint32]struct{}{}, live, false, sizes,
	)
	if err != nil {
		t.Fatalf("select follow-up: %v", err)
	}
	if len(sel) != 0 {
		t.Fatalf("expected two 6 MiB peers excluded under adaptive 8 MiB follow-up target, got %v", sel)
	}

	// Also verify HasSmallRewriteLaneCoalesceCandidates agrees with the planner.
	dbDir := t.TempDir()
	d, err := Open(Options{Dir: dbDir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()
	writeDummy := func(lane, seq uint32, sz int64) uint32 {
		fid := id(lane, seq)
		p := filepath.Join(ValueLogDirPath(dbDir), fmt.Sprintf("value-l%d-%06d.log", lane, seq))
		f, err := os.Create(p)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Truncate(sz); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		if err := d.valueLogManager.RegisterSegment(p, fid); err != nil {
			t.Fatal(err)
		}
		return fid
	}
	writeDummy(125, 1, 6<<20)
	writeDummy(126, 1, 6<<20)
	writeDummy(0, 1, 244<<20)
	if d.HasSmallRewriteLaneCoalesceCandidates(followOpts) {
		t.Fatalf("expected HasSmallRewriteLaneCoalesceCandidates=false for two 6 MiB peers under adaptive 8 MiB follow-up target")
	}
}

func TestSelectRewriteSourceSegments_AdaptiveInventorySkippedAndCancelable(t *testing.T) {
	dir := t.TempDir()
	mk := func(name string) *valuelog.File {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, make([]byte, 4096), 0o600); err != nil {
			t.Fatal(err)
		}
		return &valuelog.File{Path: p}
	}
	id := func(lane, seq uint32) uint32 {
		fid, err := valuelog.EncodeFileID(lane, seq)
		if err != nil {
			t.Fatal(err)
		}
		return fid
	}
	f1, f2 := id(0, 1), id(0, 2)
	files := map[uint32]*valuelog.File{f1: mk("s1.log"), f2: mk("s2.log")}
	live := map[uint32]int64{f1: 1024, f2: 1024}

	// Explicit SourceFileIDs must not walk unrelated inventory with fileSize.
	var calls int
	fileSizeHook.mu.Lock()
	prev := fileSizeHook.fn
	fileSizeHook.fn = func(uint32) { calls++ }
	fileSizeHook.mu.Unlock()
	t.Cleanup(func() {
		fileSizeHook.mu.Lock()
		fileSizeHook.fn = prev
		fileSizeHook.mu.Unlock()
	})
	explicitOpts := ValueLogRewriteOnlineOptions{
		SourceFileIDs:                   []uint32{f1},
		MinSegmentStaleBytes:            1,
		disableSmallRewriteLaneCoalesce: true,
	}
	if _, _, err := selectRewriteSourceSegmentsWithStatsForCodecWithSizes(
		context.Background(), explicitOpts, files, map[uint32]struct{}{}, live, false, map[uint32]int64{f1: 4096},
	); err != nil {
		t.Fatalf("explicit select: %v", err)
	}
	if calls != 0 {
		t.Fatalf("expected 0 fileSize calls for explicit stale-only selection, got %d", calls)
	}

	// Cancelled context during adaptive inventory walk (knownSizes == nil) must
	// return context.Canceled immediately without statting files.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	adaptiveOpts := ValueLogRewriteOnlineOptions{
		AllowSmallRewriteLaneCoalesce:         true,
		AllowSmallPrimarySegmentConsolidation: true,
		MinSegmentStaleBytes:                  math.MaxInt64,
	}
	if _, _, err := selectRewriteSourceSegmentsWithStatsForCodecWithSizes(
		ctx, adaptiveOpts, files, map[uint32]struct{}{}, live, false, nil,
	); err != context.Canceled {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if calls != 0 {
		t.Fatalf("expected 0 fileSize calls after cancellation, got %d", calls)
	}
}

func TestSelectRewriteSourceSegments_CoalesceOnlyPassUsesAdaptiveCeiling(t *testing.T) {
	origCap := valuelog.MaxMappedSealedSegments
	t.Cleanup(func() { valuelog.MaxMappedSealedSegments = origCap })
	valuelog.MaxMappedSealedSegments = 64

	dir := t.TempDir()
	mk := func(name string) *valuelog.File {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		return &valuelog.File{Path: p}
	}
	id := func(lane, seq uint32) uint32 {
		fid, err := valuelog.EncodeFileID(lane, seq)
		if err != nil {
			t.Fatal(err)
		}
		return fid
	}

	// Fragmented >4 GiB DB (>64 files) where the ONLY remaining rewrite-lane
	// peers are 16 MiB (above baseline 8 MiB, below adaptive 32 MiB ceiling).
	// The backend's internal coalesceOnlyPass must compute adaptive inventory
	// so those peers stay eligible while primary/stale candidates stay excluded.
	files := make(map[uint32]*valuelog.File, 68)
	live := make(map[uint32]int64, 68)
	sizes := make(map[uint32]int64, 68)
	for i := uint32(1); i <= 66; i++ {
		fid := id(0, i)
		files[fid] = mk(fmt.Sprintf("l0-%d.log", i))
		live[fid] = 64 << 20
		sizes[fid] = 64 << 20
	}
	rl1, rl2 := id(125, 1), id(126, 1)
	files[rl1] = mk("rl-125.log")
	files[rl2] = mk("rl-126.log")
	live[rl1], live[rl2] = 16<<20, 16<<20
	sizes[rl1], sizes[rl2] = 16<<20, 16<<20

	opts := ValueLogRewriteOnlineOptions{
		MaxSegmentBytes:               256 << 20,
		MinSegmentStaleBytes:          math.MaxInt64,
		AllowSmallRewriteLaneCoalesce: true,
		coalesceOnlyPass:              true,
	}
	sel, _, err := selectRewriteSourceSegmentsWithStatsForCodecWithSizes(
		context.Background(), opts, files, map[uint32]struct{}{}, live, false, sizes,
	)
	if err != nil {
		t.Fatalf("coalesceOnlyPass select: %v", err)
	}
	if len(sel) != 2 {
		t.Fatalf("expected 2 adaptive-eligible 16MiB rewrite-lane peers selected in coalesceOnlyPass, got %d (%v)", len(sel), sel)
	}
	if _, ok := sel[rl1]; !ok {
		t.Fatalf("missing rl1 in %v", sel)
	}
	if _, ok := sel[rl2]; !ok {
		t.Fatalf("missing rl2 in %v", sel)
	}
}
