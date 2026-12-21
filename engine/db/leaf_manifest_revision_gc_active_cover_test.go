package db

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/internal/rootpublication"
)

func TestLeafManifestRevisionGC_OnlyProtectsHeldRevisionNotSharedGenerations(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("stable relative namespace unsupported on this platform")
	}
	database, writer := openLeafGenerationPackPublicationTestDB(t, t.TempDir())
	t.Cleanup(func() { closeNoErr(t, writer) })
	t.Cleanup(func() { closeNoErr(t, database) })

	writeLeafGenerationKeys(t, database, "rev-pin", 256, 97)
	if err := database.rootPublication.coordinator.WaitThrough(context.Background(), database.State().CommitSeq); err != nil {
		t.Fatal(err)
	}
	held := database.AcquireSnapshot()
	if held == nil {
		t.Fatal("missing held snapshot")
	}
	defer held.Close()
	heldRev := held.state.LeafGenerations.sourceManifest.ManifestRevision
	heldName := leafGenerationDurableManifestFileName(heldRev)

	if err := writer.rotateLeaf(); err != nil {
		t.Fatal(err)
	}
	writeLeafGenerationKeys(t, database, "rev-pin", 32, 98)
	if err := database.rootPublication.coordinator.WaitThrough(context.Background(), database.State().CommitSeq); err != nil {
		t.Fatal(err)
	}
	if err := database.RefreshCommandWALCheckpointFallback(); err != nil {
		t.Fatal(err)
	}
	var intermediateNames []string
	for range 4 {
		closure, err := database.PrepareLeafGenerationManifestStableClosure()
		if err != nil {
			t.Fatal(err)
		}
		intermediateNames = append(intermediateNames, leafGenerationDurableManifestFileName(closure.Revision()))
		closure.Release()
	}

	if _, err := database.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{}); err != nil {
		t.Fatalf("LeafGenerationGC: %v", err)
	}
	leafDir := LeafLogDirPath(database.dir)
	if _, err := os.Stat(filepath.Join(leafDir, heldName)); err != nil {
		t.Fatalf("held snapshot revision %s must remain retained: %v", heldName, err)
	}
	deleted := 0
	for _, name := range intermediateNames {
		if _, err := os.Stat(filepath.Join(leafDir, name)); os.IsNotExist(err) {
			deleted++
		}
	}
	if deleted == 0 {
		t.Fatalf("expected unheld intermediate manifests sharing held generation to be deleted, names=%v", intermediateNames)
	}
}
