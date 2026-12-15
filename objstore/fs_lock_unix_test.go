//go:build unix && !aix && !solaris

package objstore

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestFSBackend_LiveFlockNeverStolenByAgeAndLockOutsideRoot(t *testing.T) {
	root := t.TempDir()
	fb, err := NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}

	// Simulate an external live process holding flock(LOCK_EX) directly on the
	// canonical root directory descriptor whose mtime is 2 hours in the past.
	// Pre-create the "locked" subdir before backdating canonRoot so PutIfAbsent
	// does not update canonRoot's mtime while creating its temp file.
	canonRoot := canonicalFSRoot(root)
	if err := os.MkdirAll(filepath.Join(canonRoot, "locked"), 0o755); err != nil {
		t.Fatalf("MkdirAll locked: %v", err)
	}
	dirFile, err := os.Open(canonRoot)
	if err != nil {
		t.Fatalf("open canonRoot: %v", err)
	}
	defer func() {
		_ = syscall.Flock(int(dirFile.Fd()), syscall.LOCK_UN)
		_ = dirFile.Close()
	}()
	if err := syscall.Flock(int(dirFile.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatalf("acquire external directory flock: %v", err)
	}
	staleTS := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(canonRoot, staleTS, staleTS); err != nil {
		t.Fatalf("Chtimes canonRoot: %v", err)
	}

	altTmp := t.TempDir()
	t.Setenv("TMPDIR", altTmp)

	shortCtx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	if _, err := fb.PutIfAbsent(shortCtx, "locked/key", []byte("val"), "text/plain"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected PutIfAbsent to wait on live directory flock and hit DeadlineExceeded, got %v", err)
	}

	if _, err := fb.Stat(context.Background(), "locked/key"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected locked/key absent while external flock held, Stat err=%v", err)
	}

	// Release external directory flock -> contender immediately succeeds.
	if err := syscall.Flock(int(dirFile.Fd()), syscall.LOCK_UN); err != nil {
		t.Fatalf("release external directory flock: %v", err)
	}
	if _, err := fb.PutIfAbsent(context.Background(), "locked/key", []byte("val"), "text/plain"); err != nil {
		t.Fatalf("PutIfAbsent after flock release failed: %v", err)
	}

	// Confirm zero lockfiles were created in altTmp either.
	tmpEntries, err := os.ReadDir(altTmp)
	if err != nil {
		t.Fatalf("ReadDir altTmp: %v", err)
	}
	if len(tmpEntries) != 0 {
		t.Fatalf("expected zero lockfiles in TMPDIR, found %d entries", len(tmpEntries))
	}

	// Because locking uses the root directory fd itself, user keys named
	// ".objstore-cas.lock" work cleanly as ordinary objects and appear in List!
	payload := []byte("user-object-named-lock")
	if err := fb.Put(context.Background(), ".objstore-cas.lock", payload, "application/octet-stream"); err != nil {
		t.Fatalf("Put .objstore-cas.lock as user key: %v", err)
	}
	got, err := fb.Get(context.Background(), ".objstore-cas.lock")
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("Get user .objstore-cas.lock: got=%q err=%v", got, err)
	}
	page, err := fb.List(context.Background(), "", "", 100)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(page.Objects) != 2 || page.Objects[0].Key != ".objstore-cas.lock" || page.Objects[1].Key != "locked/key" {
		t.Fatalf("unexpected List objects: %+v", page.Objects)
	}
}

func TestFSBackend_ContextAwareInProcessRootLock(t *testing.T) {
	root := t.TempDir()
	fb, err := NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	canonRoot := canonicalFSRoot(root)
	unlock, err := acquireFSRootLock(context.Background(), canonRoot)
	if err != nil {
		t.Fatalf("acquireFSRootLock: %v", err)
	}
	defer unlock()

	// Contending Put with short context deadline must cancel promptly while the
	// in-process root lock is held.
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	if err := fb.Put(ctx, "k", []byte("v"), ""); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Put under held in-process lock err=%v, want DeadlineExceeded", err)
	}
}
