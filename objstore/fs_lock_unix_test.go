//go:build unix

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

	// Simulate an external live process holding flock(LOCK_EX) on the external
	// temp-dir lockfile whose mtime is 2 hours in the past. Age alone MUST NOT
	// steal the live kernel lock!
	lockPath := fsProcessLockPath(canonicalFSRoot(root))
	lockFile, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open lockPath: %v", err)
	}
	defer func() {
		_ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN)
		_ = lockFile.Close()
		_ = os.Remove(lockPath)
	}()
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatalf("acquire external flock: %v", err)
	}
	staleTS := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(lockPath, staleTS, staleTS); err != nil {
		t.Fatalf("Chtimes lockPath: %v", err)
	}

	shortCtx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	if _, err := fb.PutIfAbsent(shortCtx, "locked/key", []byte("val"), "text/plain"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected PutIfAbsent to wait on live flock and hit DeadlineExceeded, got %v", err)
	}

	if _, err := fb.Stat(context.Background(), "locked/key"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected locked/key absent while external flock held, Stat err=%v", err)
	}

	// Release external flock -> contender immediately succeeds.
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN); err != nil {
		t.Fatalf("release external flock: %v", err)
	}
	if _, err := fb.PutIfAbsent(context.Background(), "locked/key", []byte("val"), "text/plain"); err != nil {
		t.Fatalf("PutIfAbsent after flock release failed: %v", err)
	}

	// Because the lockfile lives outside FSBackend.Root, user keys named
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

	// Contending Put/Delete/PutIfAbsent with short context deadline must cancel
	// promptly while the in-process root lock is held.
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	if err := fb.Put(ctx, "k", []byte("v"), ""); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Put under held in-process lock err=%v, want DeadlineExceeded", err)
	}
}

func TestFSBackend_FIFONonRegularDoesNotBlock(t *testing.T) {
	root := t.TempDir()
	fb, err := NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	fifoPath := filepath.Join(root, "pipe-obj")
	if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
		t.Skipf("mkfifo unsupported in this environment: %v", err)
	}
	if err := fb.Put(context.Background(), "normal-obj", []byte("hello"), "text/plain"); err != nil {
		t.Fatalf("Put normal-obj: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Stat, GetRangeVerified, PutIfMatch, and List must reject/skip FIFO without blocking!
	if _, err := fb.Stat(ctx, "pipe-obj"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Stat FIFO err=%v, want ErrNotFound", err)
	}
	if _, err := fb.GetRangeVerified(ctx, "pipe-obj", 0, 4, -1, ""); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetRangeVerified FIFO err=%v, want ErrNotFound", err)
	}
	if _, err := fb.PutIfMatch(ctx, "pipe-obj", []byte("x"), "", `"etag"`); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("PutIfMatch FIFO err=%v, want ErrPreconditionFailed", err)
	}
	page, err := fb.List(ctx, "", "", 100)
	if err != nil {
		t.Fatalf("List with FIFO present: %v", err)
	}
	if len(page.Objects) != 1 || page.Objects[0].Key != "normal-obj" {
		t.Fatalf("List should skip FIFO and return only normal-obj, got %+v", page.Objects)
	}
}
