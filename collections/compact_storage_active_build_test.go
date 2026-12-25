package collections

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/internal/rootpublication"
)

func TestActiveColumnAssetBuildTrackerIsolationAndIdempotentRelease(t *testing.T) {
	rootA := filepath.Join(t.TempDir(), "db-a")
	rootB := filepath.Join(t.TempDir(), "db-b")
	if got := activeColumnAssetBuildCount("", "ns"); got != 0 {
		t.Fatalf("empty rootDir count=%d want 0", got)
	}
	if got := activeColumnAssetBuildCount(rootA, ""); got != 0 {
		t.Fatalf("empty namespace count=%d want 0", got)
	}
	if fn := enterActiveColumnAssetBuild("", "ns"); fn != nil {
		t.Fatalf("expected nil release for empty rootDir")
	}
	if fn := enterActiveColumnAssetBuild(rootA, ""); fn != nil {
		t.Fatalf("expected nil release for empty namespace")
	}

	seqStart := columnAssetActiveBuildsSeq.Load()
	rel1 := enterActiveColumnAssetBuild(rootA+string(os.PathSeparator), "ns-1")
	rel2 := enterActiveColumnAssetBuild(filepath.Join(rootA, "."), "ns-1")
	relOtherNS := enterActiveColumnAssetBuild(rootA, "ns-2")
	relOtherRoot := enterActiveColumnAssetBuild(rootB, "ns-1")
	if got := columnAssetActiveBuildsSeq.Load(); got < seqStart+4 {
		t.Fatalf("active build seq=%d want >= %d", got, seqStart+4)
	}

	// Verify panic-safe lease exit helper releases active build exactly once.
	var nilLease *columnPublishPlanLease
	nilLease.releaseActiveBuildOnExit()
	lease := &columnPublishPlanLease{
		releaseActiveBuild: enterActiveColumnAssetBuild(rootA, "ns-lease"),
	}
	if got := activeColumnAssetBuildCount(rootA, "ns-lease"); got != 1 {
		t.Fatalf("rootA/ns-lease count=%d want 1", got)
	}
	lease.releaseActiveBuildOnExit()
	lease.releaseActiveBuildOnExit()
	if got := activeColumnAssetBuildCount(rootA, "ns-lease"); got != 0 {
		t.Fatalf("rootA/ns-lease count after exit=%d want 0", got)
	}

	if got := activeColumnAssetBuildCount(rootA, "ns-1"); got != 2 {
		t.Fatalf("rootA/ns-1 count=%d want 2", got)
	}
	if got := activeColumnAssetBuildCount(rootA, "ns-2"); got != 1 {
		t.Fatalf("rootA/ns-2 count=%d want 1", got)
	}
	if got := activeColumnAssetBuildCount(rootB, "ns-1"); got != 1 {
		t.Fatalf("rootB/ns-1 count=%d want 1", got)
	}

	// Double release must be idempotent and never decrement below expected count.
	rel1()
	rel1()
	if got := activeColumnAssetBuildCount(rootA, "ns-1"); got != 1 {
		t.Fatalf("rootA/ns-1 count after double release=%d want 1", got)
	}
	rel2()
	relOtherNS()
	relOtherRoot()
	if got := activeColumnAssetBuildCount(rootA, "ns-1"); got != 0 {
		t.Fatalf("rootA/ns-1 final count=%d want 0", got)
	}
	if got := activeColumnAssetBuildCount(rootA, "ns-2"); got != 0 {
		t.Fatalf("rootA/ns-2 final count=%d want 0", got)
	}
	if got := activeColumnAssetBuildCount(rootB, "ns-1"); got != 0 {
		t.Fatalf("rootB/ns-1 final count=%d want 0", got)
	}
}

func TestPlanTypedStorageCompaction_FiltersPinnedDryRunGCOnlyDuringActiveBuild(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	ctx := context.Background()
	dir := t.TempDir()
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()
	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	col := createBgMaintainColumnAssetCollection(t, mgr, "active_build_gate")
	seedReclaimableColumnAssetSegments(t, col)

	dry, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true, SegmentDetails: true})
	if err != nil {
		t.Fatalf("ColumnAssetGC dry-run: %v", err)
	}
	if dry.SegmentsEligible == 0 {
		t.Fatalf("expected reclaimable segments, got %+v", dry)
	}

	registry := backend.StableResourceIdentityPinRegistry()
	var openFiles []*os.File
	var tokens []*rootpublication.StableResourceToken
	defer func() {
		for _, tok := range tokens {
			tok.Release()
		}
		for _, f := range openFiles {
			_ = f.Close()
		}
	}()
	for _, entry := range dry.Plan.SegmentEntries {
		if entry.Status != ColumnAssetReachabilitySegmentReclaimable {
			continue
		}
		ref := ColumnAssetRef{Kind: ColumnAssetKindTCS1PartImage, Namespace: dry.Plan.Namespace, Generation: 1, FileID: entry.FileID, Length: entry.Bytes}
		segPath, err := columnAssetSegmentPath(backend.ColumnAssetRootDir(), ref)
		if err != nil {
			t.Fatalf("columnAssetSegmentPath(%d): %v", entry.FileID, err)
		}
		f, err := os.Open(segPath)
		if err != nil {
			t.Fatalf("open %s: %v", segPath, err)
		}
		openFiles = append(openFiles, f)
		tok, err := stableColumnAssetResourceTokenWithRegistry(f, ref, nil, registry)
		if err != nil {
			t.Fatalf("pin %s: %v", segPath, err)
		}
		tokens = append(tokens, tok)
	}
	if len(tokens) == 0 {
		t.Fatal("expected at least one pinned segment")
	}

	// Quiescent namespace (no active build): pinned candidates stay visible in
	// planTypedStorageCompaction so quiescent CommandWAL-pinned superseded
	// segments still report GC debt.
	quiescentPlan, err := col.planTypedStorageCompaction(ctx)
	if err != nil {
		t.Fatalf("planTypedStorageCompaction quiescent: %v", err)
	}
	if quiescentPlan.GCReclaimableSegmentsBefore == 0 {
		t.Fatalf("expected quiescent plan to preserve reclaimable GC debt, got %+v", quiescentPlan)
	}

	// Unrelated namespace build must not suppress this collection's GC debt.
	relOther := enterActiveColumnAssetBuild(backend.ColumnAssetRootDir(), dry.Plan.Namespace+"-other")
	otherPlan, err := col.planTypedStorageCompaction(ctx)
	relOther()
	if err != nil {
		t.Fatalf("planTypedStorageCompaction unrelated active build: %v", err)
	}
	if otherPlan.GCReclaimableSegmentsBefore == 0 {
		t.Fatalf("expected unrelated active build not to suppress GC debt, got %+v", otherPlan)
	}

	// Active build in the same (rootDir, namespace): non-recoverable pinned
	// segments are filtered out so background maintenance does not misclassify
	// in-flight uncommitted assets as reclaimable debt.
	relSame := col.enterActiveColumnAssetBuild()
	if relSame == nil {
		t.Fatal("expected non-nil active build release handle")
	}
	activePlan, err := col.planTypedStorageCompaction(ctx)
	relSame()
	if err != nil {
		t.Fatalf("planTypedStorageCompaction active build: %v", err)
	}
	if activePlan.GCReclaimableSegmentsBefore != 0 {
		t.Fatalf("expected active build to suppress non-recoverable pinned GC debt, got %+v", activePlan)
	}
}
