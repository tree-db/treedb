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
