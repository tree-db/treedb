//go:build darwin || linux || freebsd || netbsd || openbsd

package rootpublication

import (
	"errors"
	"io/fs"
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

func TestIdentityImageRescansAfterMetadataRename(t *testing.T) {
	dir := t.TempDir()
	tmp := filepath.Join(dir, "meta.tmp")
	final := filepath.Join(dir, "meta")
	if err := os.WriteFile(tmp, nil, 0600); err != nil {
		t.Fatal(err)
	}
	scans := 0
	found := false
	err := walkIdentityImage(dir, func(path string, _ fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		switch path {
		case dir:
			scans++
		case tmp:
			if err := os.Rename(tmp, final); err != nil {
				t.Fatal(err)
			}
			// Force a fresh lookup even on platforms that cache DirEntry.Info.
			_, err := os.Lstat(path)
			if !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("expected vanished entry, got %v", err)
			}
			return err
		case final:
			found = true
		}
		return nil
	})
	if err != nil || scans != 2 || !found {
		t.Fatalf("scans=%d found=%v err=%v", scans, found, err)
	}
}

func TestIdentityImageScanFailsClosed(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want int
	}{{fs.ErrPermission, 1}, {fs.ErrNotExist, 4}} {
		scans := 0
		err := walkIdentityImage(t.TempDir(), func(path string, _ fs.DirEntry, _ error) error {
			scans++
			if scans > tc.want {
				t.Fatal("unexpected retry")
			}
			return &os.PathError{Op: "lstat", Path: path, Err: tc.err}
		})
		if !errors.Is(err, tc.err) || scans != tc.want {
			t.Fatalf("got %d scans and %v, want %d and %v", scans, err, tc.want, tc.err)
		}
	}
}
