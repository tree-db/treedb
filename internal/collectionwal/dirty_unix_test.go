//go:build unix

package collectionwal

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestDirtySegments_RejectsSymlinkWALWithoutFollowing(t *testing.T) {
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	outsideDir := filepath.Join(base, "outside-clean")
	if err := os.MkdirAll(dbDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(outsideDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideDir, filepath.Join(dbDir, "wal")); err != nil {
		t.Fatal(err)
	}

	if _, err := DirtySegments(dbDir); err == nil {
		t.Fatal("DirtySegments followed symlink wal instead of failing closed")
	}
	if err := RequireCleanForOfflineMaintenance(dbDir); err == nil {
		t.Fatal("RequireCleanForOfflineMaintenance followed symlink wal instead of failing closed")
	}
	if err := RequireCleanForReadOnlyOpen(dbDir); err == nil {
		t.Fatal("RequireCleanForReadOnlyOpen followed symlink wal instead of failing closed")
	}

	root, err := os.OpenRoot(dbDir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := RequireCleanForOfflineMaintenanceInRootContext(context.Background(), root, dbDir); err == nil {
		t.Fatal("RequireCleanForOfflineMaintenanceInRootContext followed symlink wal instead of failing closed")
	}
}

func TestDirtySegments_RejectsFIFOWALWithoutBlocking(t *testing.T) {
	dbDir := t.TempDir()
	walFIFO := filepath.Join(dbDir, "wal")
	if err := unix.Mkfifo(walFIFO, 0o600); err != nil {
		t.Fatalf("Mkfifo: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- RequireCleanForOfflineMaintenance(dbDir)
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected FIFO wal to fail closed, got nil")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("RequireCleanForOfflineMaintenance blocked on FIFO wal")
	}

	root, err := os.OpenRoot(dbDir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	doneRoot := make(chan error, 1)
	go func() {
		doneRoot <- RequireCleanForOfflineMaintenanceInRootContext(context.Background(), root, dbDir)
	}()
	select {
	case err := <-doneRoot:
		if err == nil {
			t.Fatal("expected FIFO wal in root to fail closed, got nil")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("RequireCleanForOfflineMaintenanceInRootContext blocked on FIFO wal")
	}
}

func TestDirtySegmentsInRoot_UnrelatedCWDClassifiesViaFstatat(t *testing.T) {
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	walDir := filepath.Join(dbDir, "wal")
	if err := os.MkdirAll(walDir, 0o700); err != nil {
		t.Fatal(err)
	}
	segFile := "collection-l0-000001.log"
	segDir := "collection-l0-000002.log"
	otherFile := "unrelated.txt"
	if err := os.WriteFile(filepath.Join(walDir, segFile), []byte("wal"), 0o600); err != nil {
		t.Fatal(err)
	}
	// Directory with a matching segment name must be skipped via fstatat.
	if err := os.Mkdir(filepath.Join(walDir, segDir), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(walDir, otherFile), []byte("note"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Switch to an unrelated CWD where "./wal" does NOT exist so any fallback
	// to os.Lstat("wal/" + entry) would fail with ENOENT and drop entries.
	t.Chdir(t.TempDir())

	root, err := os.OpenRoot(dbDir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	// Exercise the Unix Readdirnames+fstatat helper directly.
	walFile, err := openWALDirInRoot(root)
	if err != nil {
		t.Fatalf("openWALDirInRoot: %v", err)
	}
	var gotNames []string
	for {
		batch, eof, readErr := readWALDirBatch(context.Background(), walFile, 2)
		if readErr != nil {
			_ = walFile.Close()
			t.Fatalf("readWALDirBatch: %v", readErr)
		}
		gotNames = append(gotNames, batch...)
		if eof {
			break
		}
	}
	_ = walFile.Close()
	if len(gotNames) != 1 || gotNames[0] != segFile {
		t.Fatalf("readWALDirBatch = %v, want [%s]", gotNames, segFile)
	}

	// Exercise the full DirtySegmentsInRootContext path from the unrelated CWD.
	dirty, err := DirtySegmentsInRootContext(context.Background(), root, dbDir)
	if err != nil {
		t.Fatalf("DirtySegmentsInRootContext: %v", err)
	}
	want := filepath.Join(walDir, segFile)
	if len(dirty) != 1 || dirty[0] != want {
		t.Fatalf("DirtySegmentsInRootContext = %v, want [%s]", dirty, want)
	}
}
