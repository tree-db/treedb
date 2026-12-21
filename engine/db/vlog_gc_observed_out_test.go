package db

import (
	"context"
	"slices"
	"testing"

	"treedb.dev/internal/valuelog"
)

func TestValueLogGC_ObservedSourceDryRunOutputSlices(t *testing.T) {
	dir := t.TempDir()
	database, err := Open(Options{
		Dir:                    dir,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })

	refPtr := appendPointersInNewSegment(t, dir, 0, 1, 510_000, 1, func(int) []byte { return []byte("live-ref") })[0]
	unrefPtr := appendPointersInNewSegment(t, dir, 0, 2, 520_000, 1, func(int) []byte { return []byte("dead-unref") })[0]
	protPtr := appendPointersInNewSegment(t, dir, 0, 3, 530_000, 1, func(int) []byte { return []byte("dead-protected") })[0]
	unobsPtr := appendPointersInNewSegment(t, dir, 0, 4, 540_000, 1, func(int) []byte { return []byte("unobserved") })[0]
	_ = appendPointersInNewSegment(t, dir, 0, 5, 550_000, 1, func(int) []byte { return []byte("keep-5") })
	_ = appendPointersInNewSegment(t, dir, 0, 6, 560_000, 1, func(int) []byte { return []byte("keep-6") })
	missingID, err := valuelog.EncodeFileID(0, 999)
	if err != nil {
		t.Fatal(err)
	}
	if err := database.RefreshValueLogSet(); err != nil {
		t.Fatal(err)
	}

	b := database.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("live"), refPtr); err != nil {
		t.Fatal(err)
	}
	if err := b.WriteSync(); err != nil {
		t.Fatal(err)
	}
	_ = b.Close()

	set := database.valueLogManager.CurrentSetNoRefresh()
	if set == nil {
		t.Fatal("missing value-log set")
	}
	protFile := set.Files[protPtr.FileID]
	_ = database.valueLogManager.Release(set)
	if protFile == nil {
		t.Fatal("missing protected segment file")
	}

	var refOut, unrefOut []uint32
	stats, err := database.ValueLogGC(context.Background(), ValueLogGCOptions{
		DryRun:                        true,
		ObservedSourceFileIDs:         []uint32{refPtr.FileID, unrefPtr.FileID, protPtr.FileID, missingID},
		ProtectedPaths:                []string{protFile.Path},
		ObservedSourceReclaimActive:    true,
		ObservedSourceReferencedOut:   &refOut,
		ObservedSourceUnreferencedOut: &unrefOut,
	})
	if err != nil {
		t.Fatalf("ValueLogGC dry-run: %v", err)
	}
	slices.Sort(refOut)
	slices.Sort(unrefOut)

	wantRef := []uint32{refPtr.FileID}
	if !slices.Equal(refOut, wantRef) {
		t.Fatalf("ObservedSourceReferencedOut=%v want %v", refOut, wantRef)
	}
	if stats.ObservedSourceSegmentsReferenced != len(wantRef) {
		t.Fatalf("ObservedSourceSegmentsReferenced=%d want %d", stats.ObservedSourceSegmentsReferenced, len(wantRef))
	}

	wantUnref := []uint32{unrefPtr.FileID, protPtr.FileID}
	slices.Sort(wantUnref)
	if !slices.Equal(unrefOut, wantUnref) {
		t.Fatalf("ObservedSourceUnreferencedOut=%v want %v (must exclude missing=%d and unobserved=%d)", unrefOut, wantUnref, missingID, unobsPtr.FileID)
	}
	// Reachability (unrefOut) and deletion eligibility stay distinct:
	// protPtr is unreferenced yet protected, unrefPtr is eligible.
	if stats.ObservedSourceSegmentsProtected != 1 {
		t.Fatalf("ObservedSourceSegmentsProtected=%d want 1", stats.ObservedSourceSegmentsProtected)
	}
	if stats.ObservedSourceSegmentsEligible != 1 {
		t.Fatalf("ObservedSourceSegmentsEligible=%d want 1", stats.ObservedSourceSegmentsEligible)
	}
}
