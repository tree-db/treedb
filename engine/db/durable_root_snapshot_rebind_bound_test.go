package db

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/rootpublication"
)

func copySnapshotDirForBoundRebindTest(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.WalkDir(src, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		relSlash := filepath.ToSlash(rel)
		if relSlash == "wal" || strings.HasPrefix(relSlash, "wal/") {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			return os.MkdirAll(filepath.Join(dst, rel), 0o700)
		}
		base := filepath.Base(path)
		if base == "LOCK" || base == "INIT.LOCK" || strings.HasSuffix(base, ".lock") {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(dst, rel), data, 0o600)
	})
	if err != nil {
		t.Fatalf("copy snapshot dir: %v", err)
	}
}

func makeBoundRebindFixtureDir(t *testing.T) (copyDir string, origStoreID uint64) {
	t.Helper()
	srcDir := t.TempDir()
	d, err := Open(Options{Dir: srcDir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := d.Set([]byte("k1"), []byte("v1")); err != nil {
		_ = d.Close()
		t.Fatalf("Set: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	copyDir = t.TempDir()
	copySnapshotDirForBoundRebindTest(t, srcDir, copyDir)
	persisted, ok, err := LoadPersistedStoreID(copyDir)
	if err != nil || !ok || persisted == 0 {
		t.Fatalf("expected non-zero persisted StoreID in fixture, got (%d, %t, %v)", persisted, ok, err)
	}
	return copyDir, persisted
}

func TestRebindDurableRootSnapshotBoundRejectsWALEntry(t *testing.T) {
	if !rootpublication.StableNamespaceCreationSupported() {
		t.Skip("durable namespace persistence unsupported on this platform")
	}

	t.Run("wal_dir", func(t *testing.T) {
		copyDir, _ := makeBoundRebindFixtureDir(t)
		if err := os.MkdirAll(filepath.Join(copyDir, "wal"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(copyDir, "wal", "commit-l0-000001.log"), []byte("dummy"), 0o600); err != nil {
			t.Fatal(err)
		}
		info, err := os.Lstat(copyDir)
		if err != nil {
			t.Fatal(err)
		}
		root, err := os.OpenRoot(copyDir)
		if err != nil {
			t.Fatal(err)
		}
		defer root.Close()
		if err := RebindDurableRootSnapshotPrivateStageBoundV1(context.Background(), root, copyDir, info, nil); err == nil {
			t.Fatal("expected bound rebind to reject stage containing wal/")
		}
	})

	t.Run("wal_symlink", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("symlink creation requires elevated privileges on Windows")
		}
		copyDir, _ := makeBoundRebindFixtureDir(t)
		outsideWAL := t.TempDir()
		outsideFile := filepath.Join(outsideWAL, "sentinel.log")
		if err := os.WriteFile(outsideFile, []byte("untouched"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outsideWAL, filepath.Join(copyDir, "wal")); err != nil {
			t.Fatal(err)
		}
		info, err := os.Lstat(copyDir)
		if err != nil {
			t.Fatal(err)
		}
		root, err := os.OpenRoot(copyDir)
		if err != nil {
			t.Fatal(err)
		}
		defer root.Close()
		if err := RebindDurableRootSnapshotPrivateStageBoundV1(context.Background(), root, copyDir, info, nil); err == nil {
			t.Fatal("expected bound rebind to reject stage containing wal symlink")
		}
		got, err := os.ReadFile(outsideFile)
		if err != nil || string(got) != "untouched" {
			t.Fatalf("outside wal symlink target modified: got=%q err=%v", got, err)
		}
	})
}

func TestRebindDurableRootSnapshotBoundRestoresFormatJSONOnPostRenameSyncFailure(t *testing.T) {
	if !rootpublication.StableNamespaceCreationSupported() {
		t.Skip("durable namespace persistence unsupported on this platform")
	}

	copyDir, origStoreID := makeBoundRebindFixtureDir(t)
	info, err := os.Lstat(copyDir)
	if err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(copyDir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	origSync := snapshotRebindSyncNamespaceFn
	syncErr := errors.New("injected post-rename namespace sync error")
	injected := false
	snapshotRebindSyncNamespaceFn = func(parent *os.File) error {
		// Fail the namespace sync immediately after format.json rename committed a new StoreID.
		if !injected {
			if cur, ok, err := LoadPersistedStoreID(copyDir); err == nil && ok && cur != origStoreID {
				injected = true
				return syncErr
			}
		}
		return origSync(parent)
	}
	t.Cleanup(func() { snapshotRebindSyncNamespaceFn = origSync })

	err = RebindDurableRootSnapshotPrivateStageBoundV1(context.Background(), root, copyDir, info, nil)
	if !errors.Is(err, syncErr) {
		t.Fatalf("expected injected post-rename syncErr, got %v (injected=%t)", err, injected)
	}
	if !injected {
		t.Fatal("expected format.json rename to commit before injecting sync error")
	}

	// format.json MUST have been restored back to origStoreID.
	restoredStoreID, ok, loadErr := LoadPersistedStoreID(copyDir)
	if loadErr != nil || !ok {
		t.Fatalf("LoadPersistedStoreID after rollback: ok=%t err=%v", ok, loadErr)
	}
	if restoredStoreID != origStoreID {
		t.Fatalf("format.json StoreID was not restored on post-rename sync failure: got=%d want=%d", restoredStoreID, origStoreID)
	}
}

func TestCopyPrimarySnapshotIndexV5ChargesOpenedHandleBeforeWriting(t *testing.T) {
	dir := t.TempDir()
	payload := bytes.Repeat([]byte("P"), 2*page.PageSize)
	if err := os.WriteFile(filepath.Join(dir, primaryIndexFileName), payload, 0o600); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	info, err := os.Lstat(dir)
	if err != nil {
		t.Fatal(err)
	}
	rebindDir := snapshotRebindDir{dir: dir, root: root, expectedInfo: info}

	// (a) Budget rejection must fail before creating any temp file.
	budgetErr := errors.New("budget exceeded")
	var chargedBeforeReject []int64
	copyName, copyFile, size, err := copyPrimarySnapshotIndexV5(context.Background(), rebindDir, primaryIndexFileName, func(n int64) error {
		chargedBeforeReject = append(chargedBeforeReject, n)
		return budgetErr
	})
	if !errors.Is(err, budgetErr) || copyName != "" || copyFile != nil || size != 0 {
		if copyFile != nil {
			_ = copyFile.Close()
		}
		t.Fatalf("expected budgetErr with no output, got (%q, %v, %d, %v)", copyName, copyFile, size, err)
	}
	if len(chargedBeforeReject) != 1 || chargedBeforeReject[0] != int64(len(payload)) {
		t.Fatalf("expected single charge of %d bytes, got %v", len(payload), chargedBeforeReject)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".primary-root-rebind-") {
			t.Fatalf("temp file %q was created despite budget rejection", entry.Name())
		}
	}

	// (b) Budget acceptance charges exact opened size and copies exact bytes.
	var charged []int64
	copyName, copyFile, size, err = copyPrimarySnapshotIndexV5(context.Background(), rebindDir, primaryIndexFileName, func(n int64) error {
		charged = append(charged, n)
		return nil
	})
	if err != nil {
		t.Fatalf("copyPrimarySnapshotIndexV5: %v", err)
	}
	defer func() {
		_ = copyFile.Close()
		_ = root.Remove(copyName)
	}()
	if len(charged) != 1 || charged[0] != int64(len(payload)) || size != int64(len(payload)) {
		t.Fatalf("unexpected charge/size: charged=%v size=%d want=%d", charged, size, len(payload))
	}
	got, err := os.ReadFile(filepath.Join(dir, copyName))
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("copied primary index mismatch: len=%d err=%v", len(got), err)
	}
}

func TestCopyPrimarySnapshotIndexV5CleansUpTempCopyOnSourceCloseError(t *testing.T) {
	dir := t.TempDir()
	payload := bytes.Repeat([]byte("Q"), 2*page.PageSize)
	if err := os.WriteFile(filepath.Join(dir, primaryIndexFileName), payload, 0o600); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	info, err := os.Lstat(dir)
	if err != nil {
		t.Fatal(err)
	}
	rebindDir := snapshotRebindDir{dir: dir, root: root, expectedInfo: info}

	closeErr := errors.New("injected source close failure")
	prevClose := copyPrimarySnapshotIndexV5CloseSourceFn
	copyPrimarySnapshotIndexV5CloseSourceFn = func(f *os.File) error {
		_ = f.Close()
		return closeErr
	}
	defer func() { copyPrimarySnapshotIndexV5CloseSourceFn = prevClose }()

	copyName, copyFile, size, err := copyPrimarySnapshotIndexV5(context.Background(), rebindDir, primaryIndexFileName, nil)
	if !errors.Is(err, closeErr) {
		t.Fatalf("expected injected closeErr, got %v", err)
	}
	if copyName != "" || copyFile != nil || size != 0 {
		if copyFile != nil {
			_ = copyFile.Close()
		}
		t.Fatalf("expected empty return values after source.Close() failure, got (%q, %v, %d)", copyName, copyFile, size)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".primary-root-rebind-") {
			t.Fatalf("orphaned temp file %q remained after source.Close() failure", entry.Name())
		}
	}
}

func TestRebindSnapshotClosesNonNilPagerReturnedWithOpenError(t *testing.T) {
	dir := t.TempDir()
	payload := bytes.Repeat([]byte("R"), 4*page.PageSize)
	if err := os.WriteFile(filepath.Join(dir, indexFileName), payload, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, primaryIndexFileName), payload, 0o600); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	info, err := os.Lstat(dir)
	if err != nil {
		t.Fatal(err)
	}
	rebindDir := snapshotRebindDir{dir: dir, root: root, expectedInfo: info}

	injectedOpenErr := errors.New("injected pager open failure with non-nil pager")
	var openedFiles []*os.File
	prevOpen := openOwnedSnapshotRebindPagerFn
	openOwnedSnapshotRebindPagerFn = func(file *os.File, diagnosticPath string, chunkSize int64, opts pager.OpenOptions) (*pager.Pager, error) {
		p, openErr := pager.OpenOwnedFileWithOptions(file, diagnosticPath, chunkSize, opts)
		if openErr != nil {
			return p, openErr
		}
		openedFiles = append(openedFiles, file)
		return p, injectedOpenErr
	}
	defer func() { openOwnedSnapshotRebindPagerFn = prevOpen }()

	// 1. Durable-root snapshot rebind closes non-nil pager returned with error.
	indexFile, err := root.OpenFile(indexFileName, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer indexFile.Close()
	if _, _, err := rebindDurableRootSnapshotFileWithContextV1(context.Background(), rebindDir, "", indexFileName, indexFile, nil); !errors.Is(err, injectedOpenErr) {
		t.Fatalf("rebindDurableRootSnapshotFileWithContextV1: expected injectedOpenErr, got %v", err)
	}

	// 2. Primary v5 snapshot rebind closes non-nil pager returned with error.
	dataFile, err := root.OpenFile(indexFileName, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer dataFile.Close()
	bankFile, err := root.OpenFile(primaryIndexFileName, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer bankFile.Close()
	if _, _, err := rebindDurablePrimarySnapshotFilesV5(context.Background(), rebindDir, "", indexFileName, primaryIndexFileName, dataFile, bankFile, nil); !errors.Is(err, injectedOpenErr) {
		t.Fatalf("rebindDurablePrimarySnapshotFilesV5: expected injectedOpenErr, got %v", err)
	}

	if len(openedFiles) != 2 {
		t.Fatalf("expected 2 intercepted pager opens, got %d", len(openedFiles))
	}
	for i, f := range openedFiles {
		if _, statErr := f.Stat(); statErr == nil {
			_ = f.Close()
			t.Fatalf("opened pager file %d remained open after non-nil pager error return", i)
		}
	}
}

func TestRebindDurableRootSnapshotPrivateStageBoundV1RejectsInvalidRootOrExpectedInfo(t *testing.T) {
	dirA, origStoreIDA := makeBoundRebindFixtureDir(t)
	dirB, origStoreIDB := makeBoundRebindFixtureDir(t)

	infoA, err := os.Lstat(dirA)
	if err != nil {
		t.Fatal(err)
	}
	rootA, err := os.OpenRoot(dirA)
	if err != nil {
		t.Fatal(err)
	}
	defer rootA.Close()

	rootB, err := os.OpenRoot(dirB)
	if err != nil {
		t.Fatal(err)
	}
	defer rootB.Close()

	filePath := filepath.Join(t.TempDir(), "not-a-dir.txt")
	if err := os.WriteFile(filePath, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	nonDirInfo, err := os.Lstat(filePath)
	if err != nil {
		t.Fatal(err)
	}

	assertStoreIDUnchanged := func(t *testing.T, dir string, want uint64) {
		t.Helper()
		got, ok, err := LoadPersistedStoreID(dir)
		if err != nil || !ok {
			t.Fatalf("LoadPersistedStoreID(%q): ok=%t err=%v", dir, ok, err)
		}
		if got != want {
			t.Fatalf("directory %q StoreID mutated: got=%d want=%d", dir, got, want)
		}
	}

	t.Run("nil_root", func(t *testing.T) {
		if err := RebindDurableRootSnapshotPrivateStageBoundV1(context.Background(), nil, dirA, infoA, nil); err == nil {
			t.Fatal("expected error for nil root")
		}
		assertStoreIDUnchanged(t, dirA, origStoreIDA)
	})

	t.Run("nil_expectedInfo", func(t *testing.T) {
		if err := RebindDurableRootSnapshotPrivateStageBoundV1(context.Background(), rootA, dirA, nil, nil); err == nil {
			t.Fatal("expected error for nil expectedInfo")
		}
		assertStoreIDUnchanged(t, dirA, origStoreIDA)
	})

	t.Run("non_dir_expectedInfo", func(t *testing.T) {
		if err := RebindDurableRootSnapshotPrivateStageBoundV1(context.Background(), rootA, dirA, nonDirInfo, nil); err == nil {
			t.Fatal("expected error for non-directory expectedInfo")
		}
		assertStoreIDUnchanged(t, dirA, origStoreIDA)
	})

	t.Run("mismatched_root_directory", func(t *testing.T) {
		if err := RebindDurableRootSnapshotPrivateStageBoundV1(context.Background(), rootB, dirA, infoA, nil); err == nil {
			t.Fatal("expected error when root points to different directory than dir/expectedInfo")
		}
		assertStoreIDUnchanged(t, dirA, origStoreIDA)
		assertStoreIDUnchanged(t, dirB, origStoreIDB)
	})
}
