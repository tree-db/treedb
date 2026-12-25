package db

import (
	"context"
	"testing"

	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func TestIsCoalesceableRewriteLane(t *testing.T) {
	reserved := []uint32{253, 199}
	cases := []struct {
		lane uint32
		want bool
	}{
		{0, false},
		{1, true},
		{125, true},
		{199, false},
		{252, true},
		{253, false},
		{valuelog.SystemLaneID, false},
		{rewriteLeafLogLaneID, false},
	}
	for _, tc := range cases {
		if got := isCoalesceableRewriteLane(tc.lane, reserved); got != tc.want {
			t.Fatalf("isCoalesceableRewriteLane(%d, %v)=%t want %t", tc.lane, reserved, got, tc.want)
		}
	}
}

func TestSelectRewriteSourceSegments_CoalescesSingleFileSpilledRewriteLanes(t *testing.T) {
	id := func(lane, seq uint32) uint32 {
		t.Helper()
		fid, err := valuelog.EncodeFileID(lane, seq)
		if err != nil {
			t.Fatalf("EncodeFileID(%d,%d): %v", lane, seq, err)
		}
		return fid
	}

	// Single-file lanes 125..130 mirror live traces-db spilled rewrite lanes,
	// plus reserved lane 253, system lane 254, leaf lane 255, and primary lane 0.
	l125 := id(125, 1)
	l126 := id(126, 1)
	l127 := id(127, 1)
	l253 := id(defaultRewriteLaneID, 1)
	l254 := id(valuelog.SystemLaneID, 1)
	l255 := id(rewriteLeafLogLaneID, 1)
	l0 := id(0, 1)

	files := map[uint32]*valuelog.File{
		l125: rewriteSelectorTestFile(t, "value-l125-000001.log", 200<<10),
		l126: rewriteSelectorTestFile(t, "value-l126-000001.log", 200<<10),
		l127: rewriteSelectorTestFile(t, "value-l127-000001.log", 200<<10),
		l253: rewriteSelectorTestFile(t, "value-l253-000001.log", 200<<10),
		l254: rewriteSelectorTestFile(t, "value-l254-000001.log", 200<<10),
		l255: rewriteSelectorTestFile(t, "value-l255-000001.log", 200<<10),
		l0:   rewriteSelectorTestFile(t, "value-l0-000001.log", 200<<10),
	}
	live := map[uint32]int64{
		l125: 200 << 10,
		l126: 200 << 10,
		l127: 200 << 10,
		l253: 200 << 10,
		l254: 200 << 10,
		l255: 200 << 10,
		l0:   200 << 10,
	}
	sizes := map[uint32]int64{
		l125: 200 << 10,
		l126: 200 << 10,
		l127: 200 << 10,
		l253: 200 << 10,
		l254: 200 << 10,
		l255: 200 << 10,
		l0:   200 << 10,
	}

	opts := ValueLogRewriteOnlineOptions{
		AllowSmallRewriteLaneCoalesce: true,
		MinSegmentStaleRatio:          compactStoragePolicyValueLogRewriteMinStaleRatio,
		MinSegmentStaleBytes:          compactStoragePolicyValueLogRewriteMinStaleBytes,
		MinSegmentStaleBytesCapRatio:  compactStoragePolicyValueLogRewriteMinStaleRatio,
		reservedRewriteLanes:          []uint32{defaultRewriteLaneID},
	}
	sel, _, err := selectRewriteSourceSegmentsWithStatsForCodecWithSizes(
		context.Background(), opts, files, map[uint32]struct{}{}, live, false, sizes,
	)
	if err != nil {
		t.Fatalf("selectRewriteSourceSegmentsWithStatsForCodecWithSizes: %v", err)
	}
	for _, want := range []uint32{l125, l126, l127} {
		if _, ok := sel[want]; !ok {
			t.Fatalf("expected spilled rewrite lane segment %d selected, got %v", want, sel)
		}
	}
	for _, skip := range []uint32{l253, l254, l255, l0} {
		if _, ok := sel[skip]; ok {
			t.Fatalf("unexpectedly selected reserved/system/leaf/primary segment %d in %v", skip, sel)
		}
	}

	// Verify selector admits sealed singleton spill lanes even when
	// currentValueLogIDs marks the highest-seq file in each lane as active,
	// provided coalesceWritableFileIDs excludes those files.
	singletonActive := currentValueLogIDs(&valuelog.Set{Files: files})
	opts.coalesceWritableFileIDs = map[uint32]struct{}{}
	selSingleton, _, err := selectRewriteSourceSegmentsWithStatsForCodecWithSizes(
		context.Background(), opts, files, singletonActive, live, false, sizes,
	)
	if err != nil {
		t.Fatalf("selectRewriteSourceSegmentsWithStatsForCodecWithSizes(singleton): %v", err)
	}
	for _, want := range []uint32{l125, l126, l127} {
		if _, ok := selSingleton[want]; !ok {
			t.Fatalf("expected singleton spilled lane segment %d selected when not writable, got %v", want, selSingleton)
		}
	}
	for _, skip := range []uint32{l253, l254, l255, l0} {
		if _, ok := selSingleton[skip]; ok {
			t.Fatalf("unexpectedly selected reserved/system/leaf/primary segment %d in singleton pass %v", skip, selSingleton)
		}
	}
	// If a singleton spill lane IS marked writable, it must remain excluded.
	opts.coalesceWritableFileIDs = map[uint32]struct{}{l125: {}, l126: {}}
	selWritable, _, err := selectRewriteSourceSegmentsWithStatsForCodecWithSizes(
		context.Background(), opts, files, singletonActive, live, false, sizes,
	)
	if err != nil {
		t.Fatalf("selectRewriteSourceSegmentsWithStatsForCodecWithSizes(writable): %v", err)
	}
	if len(selWritable) != 0 {
		t.Fatalf("expected 0 selected when only 1 sealed singleton lane remains, got %v", selWritable)
	}

	// Age-only rewrites (liveByID == nil) must NOT admit a sealed singleton
	// spill lane without a peer or live-byte estimate.
	opts.coalesceWritableFileIDs = map[uint32]struct{}{}
	selAgeOnly, _, err := selectRewriteSourceSegmentsWithStatsForCodecWithSizes(
		context.Background(), opts, files, singletonActive, nil, false, sizes,
	)
	if err != nil {
		t.Fatalf("selectRewriteSourceSegmentsWithStatsForCodecWithSizes(age-only): %v", err)
	}
	for _, skip := range []uint32{l125, l126, l127} {
		if _, ok := selAgeOnly[skip]; ok {
			t.Fatalf("age-only rewrite unexpectedly selected singleton spill lane %d in %v", skip, selAgeOnly)
		}
	}

	// Verify HasSmallRewriteLaneCoalesceCandidates also sees unreserved
	// singleton lanes 125 and 126 (1 sealed file per lane) even when lane 253
	// is reserved.
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()
	d.SetReservedValueLogRewriteLane(defaultRewriteLaneID, true)
	for _, pair := range []struct {
		id   uint32
		file *valuelog.File
	}{
		{l125, files[l125]},
		{l126, files[l126]},
	} {
		if err := d.valueLogManager.RegisterSegment(pair.file.Path, pair.id); err != nil {
			t.Fatalf("RegisterSegment(%d): %v", pair.id, err)
		}
	}
	if !d.HasSmallRewriteLaneCoalesceCandidates(ValueLogRewriteOnlineOptions{MaxSegmentBytes: 64 << 20}) {
		t.Fatal("HasSmallRewriteLaneCoalesceCandidates=false want true for unreserved singleton lanes 125/126 when lane 253 is reserved")
	}
}

func TestCompactStorageFullSmallPrimaryConsolidationCeiling4MiB(t *testing.T) {
	if compactStorageFullConsolidateSmallValueLogMaxBytes != 4<<20 {
		t.Fatalf("compactStorageFullConsolidateSmallValueLogMaxBytes=%d want %d", compactStorageFullConsolidateSmallValueLogMaxBytes, int64(4<<20))
	}
	// Explicit output caps in (1 MiB, 4 MiB] clamp small-primary consolidation
	// to MaxSegmentBytes/2 so at least two segments can merge into one output.
	cappedOpts := compactStorageRewritePlanOptions(normalizeCompactStorageOptions(CompactStorageOptions{
		Mode:                           CompactStorageFull,
		ValueLogRewriteMaxSegmentBytes: 2 << 20,
	}), nil)
	if !cappedOpts.AllowSmallPrimarySegmentConsolidation || cappedOpts.consolidateSmallPrimarySegmentsMaxBytes != 0 {
		t.Fatalf("2 MiB cap expected adaptive AllowSmallPrimarySegmentConsolidation=true and max=0, got %+v", cappedOpts)
	}
	if got, _, _ := effectiveConsolidateSmallPrimaryLimits(cappedOpts, cappedOpts.MaxSegmentBytes, 0, 0); got != int64(1<<20) {
		t.Fatalf("2 MiB cap effectiveConsolidateSmallPrimaryLimits max=%d want %d", got, int64(1<<20))
	}
	id := func(seq uint32) uint32 {
		t.Helper()
		fid, err := valuelog.EncodeFileID(0, seq)
		if err != nil {
			t.Fatalf("EncodeFileID: %v", err)
		}
		return fid
	}
	s1, s2, s3, s4 := id(1), id(2), id(3), id(4)
	over := id(5)
	active := id(6)

	files := map[uint32]*valuelog.File{
		s1:     rewriteSelectorTestFile(t, "value-l0-000001.log", 3<<20),
		s2:     rewriteSelectorTestFile(t, "value-l0-000002.log", 3<<20),
		s3:     rewriteSelectorTestFile(t, "value-l0-000003.log", 3<<20),
		s4:     rewriteSelectorTestFile(t, "value-l0-000004.log", 4<<20),
		over:   rewriteSelectorTestFile(t, "value-l0-000005.log", (4<<20)+1),
		active: rewriteSelectorTestFile(t, "value-l0-000006.log", 2<<20),
	}
	live := map[uint32]int64{
		s1: 3 << 20, s2: 3 << 20, s3: 3 << 20, s4: 4 << 20, over: (4 << 20) + 1, active: 2 << 20,
	}
	planOpts := compactStorageRewritePlanOptions(normalizeCompactStorageOptions(CompactStorageOptions{Mode: CompactStorageFull}), nil)
	planOpts.compressionTier = compresspolicy.TierColdCompact
	sel := selectRewriteSourceSegments(planOpts, files, map[uint32]struct{}{active: {}}, live)
	for _, want := range []uint32{s1, s2, s3, s4} {
		if _, ok := sel[want]; !ok {
			t.Fatalf("expected 3-4 MiB lane-0 segment %d selected under 4 MiB ceiling, got %v", want, sel)
		}
	}
	for _, skip := range []uint32{over, active} {
		if _, ok := sel[skip]; ok {
			t.Fatalf("unexpectedly selected >4 MiB or active lane-0 segment %d in %v", skip, sel)
		}
	}

	// When segment count exceeds 1.5x target count on a multi-GiB footprint,
	// CompactStorageFull scales above the 4 MiB baseline up to AdaptiveValueLogTargetSegmentBytes(totalBytes)/2.
	origCap := valuelog.MaxMappedSealedSegments
	t.Cleanup(func() { valuelog.MaxMappedSealedSegments = origCap })
	valuelog.MaxMappedSealedSegments = 16 // 1.5x threshold = 24 segments
	if scaledMax, _, _ := effectiveConsolidateSmallPrimaryLimits(planOpts, defaultValueLogRewriteSegmentBytes, 512<<20, 25); scaledMax != int64(16<<20) {
		t.Fatalf("adaptive scaled max=%d want %d", scaledMax, int64(16<<20))
	}
}
