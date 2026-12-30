package collectionwal

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestIsSegmentName(t *testing.T) {
	valid := []string{
		"collection-l0-000000.log",
		"collection-l0-1.log",
		"collection-l1-000123.log",
		"collection-l2-1000000.log",
		"collection-l4294967295-999999.log",
	}
	for _, name := range valid {
		if !IsSegmentName(name) {
			t.Fatalf("IsSegmentName(%q)=false, want true", name)
		}
	}

	invalid := []string{
		"collection-0-1.log",
		"collection-l-1.log",
		"collection-l0-.log",
		"collection-l0-1.tmp",
		"collection-l4294967296-1.log",
		"commit-l0-1.log",
	}
	for _, name := range invalid {
		if IsSegmentName(name) {
			t.Fatalf("IsSegmentName(%q)=true, want false", name)
		}
	}
}

func TestRequireCleanRejectsCollectionWALSegment(t *testing.T) {
	dir := t.TempDir()
	walDir := filepath.Join(dir, "wal")
	if err := os.MkdirAll(walDir, 0o700); err != nil {
		t.Fatalf("MkdirAll(wal): %v", err)
	}
	if err := os.WriteFile(filepath.Join(walDir, "commit-l0-000001.log"), []byte("commit"), 0o600); err != nil {
		t.Fatalf("write commit segment: %v", err)
	}
	if err := RequireCleanForReadOnlyOpen(dir); err != nil {
		t.Fatalf("commit WAL must not be classified as collection WAL: %v", err)
	}
	if err := os.WriteFile(filepath.Join(walDir, "collection-l0-000001.log"), []byte("collection"), 0o600); err != nil {
		t.Fatalf("write collection segment: %v", err)
	}

	err := RequireCleanForReadOnlyOpen(dir)
	if !errors.Is(err, ErrCollectionWALRecoveryRequired) {
		t.Fatalf("RequireCleanForReadOnlyOpen error=%v, want ErrCollectionWALRecoveryRequired", err)
	}
	err = RequireCleanForOfflineMaintenance(dir)
	if !errors.Is(err, ErrCollectionWALRecoveryRequired) {
		t.Fatalf("RequireCleanForOfflineMaintenance error=%v, want ErrCollectionWALRecoveryRequired", err)
	}
}

func TestDirtySegmentsContextAndRequireCleanHonorCancellation(t *testing.T) {
	dir := t.TempDir()
	walDir := filepath.Join(dir, "wal")
	if err := os.MkdirAll(walDir, 0o700); err != nil {
		t.Fatalf("MkdirAll(wal): %v", err)
	}
	if err := os.WriteFile(filepath.Join(walDir, "collection-l0-000001.log"), []byte("collection"), 0o600); err != nil {
		t.Fatalf("write collection segment: %v", err)
	}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := DirtySegmentsContext(canceledCtx, dir); !errors.Is(err, context.Canceled) {
		t.Fatalf("DirtySegmentsContext(canceled) err=%v, want context.Canceled", err)
	}
	if err := RequireCleanForOfflineMaintenanceContext(canceledCtx, dir); !errors.Is(err, context.Canceled) {
		t.Fatalf("RequireCleanForOfflineMaintenanceContext(canceled) err=%v, want context.Canceled", err)
	}
	if err := RequireCleanForOfflineMaintenanceContext(context.Background(), dir); !errors.Is(err, ErrCollectionWALRecoveryRequired) {
		t.Fatalf("RequireCleanForOfflineMaintenanceContext(active) err=%v, want ErrCollectionWALRecoveryRequired", err)
	}

	// Missing wal/ and missing dbDir both return clean.
	emptyDB := t.TempDir()
	if dirty, err := DirtySegments(emptyDB); err != nil || len(dirty) != 0 {
		t.Fatalf("DirtySegments(no wal dir) = (%v, %v), want empty/nil", dirty, err)
	}
	if dirty, err := DirtySegments(filepath.Join(emptyDB, "missing")); err != nil || len(dirty) != 0 {
		t.Fatalf("DirtySegments(missing dbDir) = (%v, %v), want empty/nil", dirty, err)
	}
	root, err := os.OpenRoot(emptyDB)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := RequireCleanForOfflineMaintenanceInRootContext(context.Background(), root, emptyDB); err != nil {
		t.Fatalf("RequireCleanForOfflineMaintenanceInRootContext(no wal dir) = %v, want nil", err)
	}

	// Non-directory wal entry must fail closed.
	if err := os.WriteFile(filepath.Join(emptyDB, "wal"), []byte("not-a-dir"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := RequireCleanForOfflineMaintenanceInRootContext(context.Background(), root, emptyDB); err == nil {
		t.Fatal("expected regular file wal to fail closed, got nil")
	}
}
