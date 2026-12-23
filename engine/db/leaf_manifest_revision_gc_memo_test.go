package db

import (
	"context"
	"testing"

	"treedb.dev/internal/rootpublication"
)

func TestLeafManifestRevisionGCCandidateInfo_SkipsMemoTrackedProtections(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("immutable manifest revisions unsupported on this platform")
	}
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                        dir,
		IndexOuterLeavesInValueLog: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	for range 3 {
		closure, err := d.PrepareLeafGenerationManifestStableClosure()
		if err != nil {
			t.Fatalf("PrepareLeafGenerationManifestStableClosure: %v", err)
		}
		closure.Release()
	}

	hasSeg, hasRev, _, _, _, _ := d.LeafGenerationHasGCCandidates()
	if hasSeg {
		t.Fatalf("expected no segment candidates")
	}
	if !hasRev {
		t.Fatalf("expected unchecked obsolete revisions to report hasRevisionCandidates=true")
	}

	// First GC reclaims unpinned obsolete revisions; active/visible remain (>=2)
	// with zero external ErrResourcePinned blockers, so hasRevisionCandidates
	// must flip to false (preventing repeat quiet-window bypass loops).
	if _, err := d.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{}); err != nil {
		t.Fatalf("LeafGenerationGC: %v", err)
	}
	if _, hasRevAfter, _, _, _, _ := d.LeafGenerationHasGCCandidates(); hasRevAfter {
		t.Fatalf("expected memo-tracked protected revisions to report hasRevisionCandidates=false after live GC")
	}

	// Pinning an obsolete revision via external stable-resource identity pin
	// must keep hasRevisionCandidates=true until released and drained.
	held, err := d.PrepareLeafGenerationManifestStableClosure()
	if err != nil {
		t.Fatalf("PrepareLeafGenerationManifestStableClosure(held): %v", err)
	}
	defer held.Release()
	newer, err := d.PrepareLeafGenerationManifestStableClosure()
	if err != nil {
		t.Fatalf("PrepareLeafGenerationManifestStableClosure(newer): %v", err)
	}
	newer.Release()
	if _, err := d.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{}); err != nil {
		t.Fatalf("LeafGenerationGC(pinned): %v", err)
	}
	if _, hasRevPinned, _, _, _, _ := d.LeafGenerationHasGCCandidates(); !hasRevPinned {
		t.Fatalf("expected identity-pinned obsolete revision to keep hasRevisionCandidates=true")
	}
}
