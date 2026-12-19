//go:build darwin || linux || freebsd || netbsd || openbsd

package rootpublication

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestStableIdentityOverrideForTestingDoesNotFollowPathRebind(t *testing.T) {
	sourcePath := filepath.Join(t.TempDir(), "source.vlog")
	materializedPath := filepath.Join(t.TempDir(), "materialized.vlog")
	if err := os.WriteFile(sourcePath, []byte("source"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(materializedPath, []byte("materialized"), 0o600); err != nil {
		t.Fatal(err)
	}
	sourceIdentity := nativeStableIdentityForPath(t, sourcePath)
	materializedIdentity := nativeStableIdentityForPath(t, materializedPath)

	release, err := InstallStableIdentityOverridesForTesting(filepath.Dir(materializedPath), map[string]StableIdentity{
		materializedPath: sourceIdentity,
	})
	if err != nil {
		t.Fatal(err)
	}
	pinned, err := os.Open(materializedPath)
	if err != nil {
		t.Fatal(err)
	}
	defer pinned.Close()
	assertStableIdentityForFile(t, pinned, sourceIdentity)

	if err := os.Remove(materializedPath); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(materializedPath, []byte("replacement"), 0o600); err != nil {
		t.Fatal(err)
	}
	replacementIdentity := nativeStableIdentityForPath(t, materializedPath)
	if SamePhysicalIdentity(replacementIdentity, materializedIdentity) {
		t.Fatal("replacement unexpectedly reused the still-open materialized object")
	}
	assertStableIdentityForFile(t, pinned, sourceIdentity)
	assertStableIdentityForPath(t, materializedPath, replacementIdentity)
	if SamePhysicalIdentity(replacementIdentity, sourceIdentity) {
		t.Fatal("replacement at an overridden path inherited the old modeled identity")
	}

	release()
	assertStableIdentityForFile(t, pinned, materializedIdentity)
}

func TestStableIdentityOverrideImageScanFailure(t *testing.T) {
	dir := t.TempDir()
	restored := filepath.Join(dir, "restored")
	lane := filepath.Join(dir, "new-lane")
	for _, path := range []string{restored, lane} {
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	displaced := nativeStableIdentityForPath(t, restored)
	recycled := nativeStableIdentityForPath(t, lane)
	release, err := InstallStableIdentityOverridesForTesting(dir, map[string]StableIdentity{restored: recycled})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	file, err := os.Open(lane)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	// Make the image unscannable while keeping the same valid file
	// handle. Renaming avoids process-wide resource limits or permissions.
	hidden := dir + "-hidden"
	if err := os.Rename(dir, hidden); err != nil {
		t.Fatal(err)
	}
	got, scanErr := StableIdentityFromFile(file)
	if err := os.Rename(hidden, dir); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(scanErr, os.ErrNotExist) || got != (StableIdentity{}) {
		t.Fatalf("unavailable image returned identity=%+v err=%v, want no identity and missing image", got, scanErr)
	}
	assertStableIdentityForFile(t, file, displaced)
}
