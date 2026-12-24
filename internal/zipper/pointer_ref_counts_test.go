package zipper

import (
	"testing"

	"treedb.dev/engine/page"
)

func TestPointerRefCountsInlinePromotionAndMerge(t *testing.T) {
	var left PointerRefCounts
	for i := uint32(1); i <= pointerRefCountsInlineCapacity+2; i++ {
		left.add(i, uint64(i))
	}
	if left.counts == nil {
		t.Fatal("counts did not promote after inline capacity")
	}

	var right PointerRefCounts
	right.add(1, 10)
	right.add(100, 20)
	left.merge(&right)
	if got, want := left.Count(1), uint64(11); got != want {
		t.Fatalf("merged count for file 1=%d want %d", got, want)
	}
	if got, want := left.Count(100), uint64(20); got != want {
		t.Fatalf("merged count for file 100=%d want %d", got, want)
	}
}

func TestPointerRefCountsGroupedFrameTrackingAndMerge(t *testing.T) {
	fid := page.ValueLogFileID(1)
	var left, right PointerRefCounts

	// Mix ungrouped pointer + multiple grouped frames (past inline capacity).
	ungrouped := page.ValuePtr{
		FileID: fid,
		Offset: 64,
		Length: 120,
	}
	left.addPtr(ungrouped)
	for i := uint64(0); i < pointerRefCountsGroupedInlineCapacity+2; i++ {
		gp := page.ValuePtr{
			FileID: fid,
			Offset: 200 + i*64,
			Length: page.ValuePtrMarkGrouped(200, 0),
		}
		left.addPtr(gp)
	}
	if left.grouped == nil {
		t.Fatal("expected grouped frames to promote to map")
	}
	right.addPtr(page.ValuePtr{
		FileID: fid,
		Offset: 200,
		Length: page.ValuePtrMarkGrouped(200, 1),
	})
	left.merge(&right)

	var gotTotal, gotUngrouped, gotBytes uint64
	var gotFlags uint8
	left.ForEachWithUngroupedBytes(func(fileID uint32, count, ungroupedCount, byteSum uint64, flags uint8) bool {
		if fileID == fid {
			gotTotal = count
			gotUngrouped = ungroupedCount
			gotBytes = byteSum
			gotFlags = flags
		}
		return true
	})
	wantGrouped := uint64(pointerRefCountsGroupedInlineCapacity + 3)
	if gotTotal != 1+wantGrouped || gotUngrouped != 1 || gotBytes != 124 || gotFlags != PointerRefFlagHasGrouped {
		t.Fatalf("mixed counts mismatch: total=%d ungrouped=%d bytes=%d flags=%d", gotTotal, gotUngrouped, gotBytes, gotFlags)
	}
	frames := make(map[uint64]uint64)
	ok := left.ForEachGroupedFrame(func(fileID uint32, offset uint64, count uint64) bool {
		if fileID != fid {
			t.Fatalf("unexpected fileID=%d", fileID)
		}
		frames[offset] = count
		return true
	})
	if !ok {
		t.Fatal("expected exact grouped frame tracking")
	}
	if frames[200] != 2 || len(frames) != pointerRefCountsGroupedInlineCapacity+2 {
		t.Fatalf("unexpected grouped frames map: %v", frames)
	}

	// Overflow fail-closed propagation on merge.
	var overflowSrc PointerRefCounts
	overflowSrc.markGroupedOverflowed()
	left.merge(&overflowSrc)
	if left.ForEachGroupedFrame(func(uint32, uint64, uint64) bool { return true }) {
		t.Fatal("expected grouped overflow to fail closed after merge")
	}
}
